# ResourceBinding 排队时间线（arc-fed hold 段采集）的单元测试。
#
# 与 test_er_enrich.py 同一做法：把 server.py exec 到独立命名空间（注释掉
# 模块级 _init_db），只测纯逻辑 + fake 客户端/DB，不依赖真实 K8s / Postgres。
#
# 运行：
#     python3 tests/test_binding_sync.py      # 直接跑，全绿打印 OK
#     pytest tests/test_binding_sync.py
#
# 覆盖：
# 1. _binding_to_record：schedulerName 过滤、注解提取、clusters 提取、缺字段拒绝
# 2. _runner_join_key：-workflow 剥后缀、runner pod 精确匹配、缺 ns 拒绝
# 3. _attach_from_bindings：字段附加、时长计算、直连记录不受影响、坏时间戳跳过
# 4. _sync_resource_bindings：LIST → UPSERT、k8s 失败不抛出
import os

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_server_ns():
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


class FakeCur:
    def __init__(self):
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        return self

    def fetchall(self):
        return []

    def executemany(self, sql, params):
        self.executed.append((sql, params))

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeConn:
    def __init__(self):
        self.cur = FakeCur()
        self.committed = False

    def cursor(self):
        return self.cur

    def commit(self):
        self.committed = True

    def rollback(self):
        pass


def _rb(uid="rb-1", ns="arc-runners", runner="runner-abc", scheduler="arc-dispatcher",
        queued="2026-12-03T02:00:00Z", grant="2026-12-03T02:18:40Z",
        clusters=None, created="2026-12-03T01:59:50Z"):
    return {
        "metadata": {
            "uid": uid, "namespace": ns, "name": f"pod-{runner}",
            "creationTimestamp": created,
            "annotations": {
                "ascend-ci.com/queued-since": queued,
                "ascend-ci.com/grant-opened-at": grant,
            },
        },
        "spec": {
            "schedulerName": scheduler,
            "resource": {"kind": "Pod", "name": runner, "namespace": ns},
            "clusters": clusters if clusters is not None else [{"name": "gy-004"}],
        },
    }


def test_binding_to_record():
    ns = _load_server_ns()
    rec = ns["_binding_to_record"](_rb())
    assert rec["env_id"] == "rb-1"
    assert rec["namespace"] == "arc-runners"
    assert rec["runner_name"] == "runner-abc"
    assert rec["queued_since"] == "2026-12-03T02:00:00Z"
    assert rec["released_at"] == "2026-12-03T02:18:40Z"
    assert rec["released_cluster"] == "gy-004"
    assert rec["created_at"] == "2026-12-03T01:59:50+00:00"  # Z 归一化为 isoformat

    # 非 arc-dispatcher 的 binding 不采集
    assert ns["_binding_to_record"](_rb(scheduler="karmada-scheduler")) is None
    # released 但 clusters 为空（break-glass 等场景）：released_cluster 空，其余保留
    rec2 = ns["_binding_to_record"](_rb(clusters=[]))
    assert rec2["released_cluster"] == "" and rec2["released_at"] != ""
    # 缺 uid / runner 名 → None
    assert ns["_binding_to_record"](_rb(uid="")) is None
    assert ns["_binding_to_record"](_rb(runner="")) is None
    print("PASS: _binding_to_record 提取与过滤")


def test_runner_join_key():
    ns = _load_server_ns()
    wf = {"name": "runner-abc-workflow", "_namespace": "arc-runners"}
    runner = {"name": "runner-abc", "_namespace": "arc-runners"}
    assert ns["_runner_join_key"](wf) == ("arc-runners", "runner-abc")
    assert ns["_runner_join_key"](runner) == ("arc-runners", "runner-abc")
    # 缺 ns / 缺 name
    assert ns["_runner_join_key"]({"name": "x"}) is None
    assert ns["_runner_join_key"]({"_namespace": "arc-runners"}) is None
    print("PASS: _runner_join_key 键提取")


def test_attach_from_bindings():
    ns = _load_server_ns()
    bindings = {
        ("arc-runners", "runner-abc"): {
            "queued_since": "2026-12-03T02:00:00Z",
            "released_at": "2026-12-03T02:18:40Z",
            "released_cluster": "gy-004",
        },
    }
    recs = [
        # workflow pod：完整时间轴（pod 创建 02:19:00，容器运行 02:21:10）
        {
            "name": "runner-abc-workflow", "_namespace": "arc-runners",
            "created_at": "2026-12-03T02:21:10Z",
            "_pod_created": "2026-12-03T02:19:00Z",
            "wait_duration": "2m10s",
        },
        # 直连记录（无 binding）：不应被附加任何 fed_ 字段
        {"name": "runner-xyz-workflow", "_namespace": "arc-runners",
         "created_at": "2026-12-03T02:05:00Z", "wait_duration": "5s"},
    ]
    ns["_attach_from_bindings"](recs, bindings)

    r = recs[0]
    assert r["fed_queue_since"] == "2026-12-03T02:00:00Z"
    assert r["fed_released_at"] == "2026-12-03T02:18:40Z"
    assert r["fed_released_cluster"] == "gy-004"
    assert r["fed_hold_duration"] == "18m40s"        # queued → released
    assert r["fed_propagation_duration"] == "20s"    # released → pod 创建
    assert r["fed_total_queue_duration"] == "21m10s" # queued → 容器运行
    # 联邦记录的 wait_duration 值覆盖为总等待（fed_total 同值）
    assert r["wait_duration"] == "21m10s"

    d = recs[1]
    assert not any(k.startswith("fed_") for k in d)
    # 直连记录的 wait_duration 不受影响（纯 Pending 段）
    assert d["wait_duration"] == "5s"
    print("PASS: _attach_from_bindings 时间轴拼接与直连隔离")

    # 仍在排队（released_at 空）+ Pending pod（created_at 空）：只附基础字段
    recs2 = [{"name": "runner-abc-workflow", "_namespace": "arc-runners"}]
    ns["_attach_from_bindings"](
        recs2, {("arc-runners", "runner-abc"): {
            "queued_since": "2026-12-03T02:00:00Z", "released_at": "",
            "released_cluster": ""}}),
    r2 = recs2[0]
    assert r2["fed_queue_since"] == "2026-12-03T02:00:00Z"
    assert "fed_hold_duration" not in r2
    assert "fed_total_queue_duration" not in r2

    # 坏时间戳：跳过时长计算，不抛异常
    recs3 = [{"name": "runner-abc-workflow", "_namespace": "arc-runners",
              "created_at": "not-a-time"}]
    ns["_attach_from_bindings"](
        recs3, {("arc-runners", "runner-abc"): {
            "queued_since": "bad", "released_at": "2026-12-03T02:18:40Z",
            "released_cluster": "gy-004"}})
    assert "fed_hold_duration" not in recs3[0]
    print("PASS: 排队中/坏时间戳的降级行为")

    # 未调度/从未启动（wait_duration 为空）但 created_at 非空兜底：
    # 不得用 created_at 算总排队，也不得覆盖 wait_duration（issue #82 回归）
    recs4 = [{"name": "runner-abc-workflow", "_namespace": "arc-runners",
              "created_at": "2026-12-03T02:19:00Z",
              "_pod_created": "2026-12-03T02:19:00Z",
              "wait_duration": ""}]
    ns["_attach_from_bindings"](
        recs4, {("arc-runners", "runner-abc"): {
            "queued_since": "2026-12-03T02:00:00Z", "released_at": "",
            "released_cluster": ""}})
    r4 = recs4[0]
    assert r4["fed_queue_since"] == "2026-12-03T02:00:00Z"
    assert r4.get("fed_total_queue_duration", "") == ""
    assert r4["wait_duration"] == ""
    print("PASS: 未启动记录不计算 fed_total_queue_duration / 不覆盖 wait_duration")


def test_sync_resource_bindings():
    ns = _load_server_ns()

    class FakeCustom:
        def __init__(self, items=None, raise_on_list=False):
            self.items = items or []
            self.raise_on_list = raise_on_list

        def list_cluster_custom_object(self, group, version, plural, **kwargs):
            # **kwargs：兼容 _request_timeout 等客户端超时参数
            if self.raise_on_list:
                raise RuntimeError("cp unreachable")
            return {"items": self.items}

    # 正常路径：两条 arc-fed binding + 一条原生 binding → 只 UPSERT 两条
    ns["_k8s_custom"] = FakeCustom(items=[
        _rb(uid="rb-1", runner="runner-abc"),
        _rb(uid="rb-2", runner="runner-def"),
        _rb(uid="rb-3", runner="runner-native", scheduler="karmada-scheduler"),
    ])
    conn = FakeConn()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None
    ns["_sync_resource_bindings"]()
    assert len(conn.cur.executed) == 1
    sql, params = conn.cur.executed[0]
    assert "binding_history" in sql and "ON CONFLICT" in sql
    assert len(params) == 2 and params[0][0] == "rb-1"
    assert conn.committed
    print("PASS: _sync_resource_bindings LIST → UPSERT（含 scheduler 过滤）")

    # k8s 失败：只告警不抛出（不拖垮同进程的 ER 补写）
    ns["_k8s_custom"] = FakeCustom(raise_on_list=True)
    ns["_sync_resource_bindings"]()  # 不应抛异常

    # 空结果：不碰 DB
    ns["_k8s_custom"] = FakeCustom(items=[])
    conn2 = FakeConn()
    ns["_get_conn"] = lambda: conn2
    ns["_sync_resource_bindings"]()
    assert conn2.cur.executed == []
    print("PASS: 失败与空结果的降级行为")


def test_fetch_bindings_param_shape():
    # 回归 review 阻断项：IN %s 的参数必须是 tuple（list 被 psycopg2 渲染成
    # ARRAY[...]，IN 右侧 PG 语法错误，_fetch_bindings 每次静默降级）。
    ns = _load_server_ns()
    conn = FakeConn()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None

    keys = {("arc-runners", "runner-a"), ("arc-runners", "runner-b")}
    ns["_fetch_bindings"](keys)
    sql, params = conn.cur.executed[0]
    assert isinstance(params, tuple) and len(params) == 1
    assert isinstance(params[0], tuple), "IN 参数必须是 tuple，不是 list"
    assert set(params[0]) == keys
    # P3 防御：同名复用时取最新（ASC + dict 覆盖语义）
    assert "ORDER BY created_at ASC" in sql

    # 有 psycopg2 时直接断言渲染形状（与 review 的实证链同口径）
    try:
        import psycopg2.extensions
    except ImportError:
        print("SKIP: psycopg2 不可用，跳过渲染形状断言")
        return
    for k in (keys, {("arc-runners", "runner-single")}):
        quoted = psycopg2.extensions.adapt(tuple(k)).getquoted().decode()
        assert quoted.startswith("(("), quoted
        assert "ARRAY" not in quoted, quoted

    # 空 key 集：不碰 DB
    conn2 = FakeConn()
    ns["_get_conn"] = lambda: conn2
    assert ns["_fetch_bindings"](set()) == {}
    assert conn2.cur.executed == []
    print("PASS: _fetch_bindings 参数形状（tuple 渲染为行构造器列表）")


def test_fetch_bindings_batches():
    # 回归 review 性能项：无分页主路由可回数十万键，必须分批查询。
    ns = _load_server_ns()
    conn = FakeConn()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None
    batch_size = ns["_FETCH_BINDINGS_BATCH"]

    keys = {(f"ns-{i // 100}", f"runner-{i}") for i in range(batch_size * 2 + 1)}
    ns["_fetch_bindings"](keys)

    executes = conn.cur.executed
    assert len(executes) == 3, f"期望 3 批，实际 {len(executes)}"
    seen = set()
    for sql, (batch,) in executes:
        assert "ORDER BY created_at ASC" in sql
        assert isinstance(batch, tuple) and 0 < len(batch) <= batch_size
        # 批间键互斥（每键恰好出现在一批）
        assert not (seen & set(batch))
        seen |= set(batch)
    assert seen == keys
    print(f"PASS: _fetch_bindings 分批（{len(keys)} 键 → {len(executes)} 批，批间互斥）")


def test_binding_created_at_normalized():
    # 回归 review nit：creationTimestamp 是 "...Z" 形态，与清理 cutoff 的
    # isoformat 混做 TEXT 比较有边界误差——写入时归一化成同一形态。
    ns = _load_server_ns()
    rec = ns["_binding_to_record"](_rb())
    assert rec["created_at"] == "2026-12-03T01:59:50+00:00", rec["created_at"]
    # 坏时间戳：写空串（TEXT 排序里非 ISO 文本大于一切时间戳，保留原文
    # 会让脏行同名去重时"最新获胜"且永不命中 30 天清理）
    rec2 = ns["_binding_to_record"](_rb(created="not-a-time"))
    assert rec2["created_at"] == ""
    print("PASS: created_at 写入时归一化（Z → isoformat；坏值 → 空串）")


def test_binding_upsert_empty_value_guard():
    # 回归 review P3：queued_since / released_at 无条件取 EXCLUDED，某轮
    # LIST 抓到注解被清空且 binding 随即删除时，空值永久覆盖时间线。
    ns = _load_server_ns()
    sql = ns["_BINDING_UPSERT_SQL"]
    assert "CASE WHEN EXCLUDED.queued_since = ''" in sql
    assert "CASE WHEN EXCLUDED.released_at = ''" in sql
    # first_seen 语义不变：ON CONFLICT 保留原值
    assert "first_seen = binding_history.first_seen" in sql
    # 其余列仍为无条件覆盖（不为空值语义加保护）
    for col in ("namespace", "runner_name", "cluster", "released_cluster",
                "created_at", "_updated_at"):
        assert f"{col} = EXCLUDED.{col}," in sql or f"{col} = EXCLUDED.{col}\n" in sql
    print("PASS: binding UPSERT 时间戳空值保护（CASE WHEN 保留旧值）")


def test_attach_queue_fields_guard():
    # 回归 review P2：join 路径失败（含连接池耗尽——_get_conn 在
    # _fetch_bindings 的 try 外）不能穿透 query_history → do_GET 造成
    # TCP reset；应降级返回原始记录（Bug 5 同款兜底）。降级时 fed_ 字段
    # 仍全量在场、值为 ""（默认值铺在 try 之前）。
    ns = _load_server_ns()
    recs = [{"name": "runner-abc-workflow", "_namespace": "arc-runners"}]

    def _boom(keys):
        raise RuntimeError("connection pool exhausted")

    ns["_fetch_bindings"] = _boom
    out = ns["_attach_queue_fields"](list(recs))
    assert out is not None and len(out) == 1
    assert all(out[0].get(f) == "" for f in ns["_FED_FIELDS"])
    # _attach_from_bindings 自身失败同样被兜住
    ns["_fetch_bindings"] = lambda keys: {}
    ns["_attach_from_bindings"] = _boom_from_bindings
    out2 = ns["_attach_queue_fields"](list(recs))
    assert len(out2) == 1 and all(out2[0].get(f) == "" for f in ns["_FED_FIELDS"])
    print("PASS: _attach_queue_fields 兜底（join 失败降级不穿透，字段全空在场）")


def test_attach_queue_fields_defaults():
    # fed_* 全量出现 + 空串缺省（与 created_at/wait_duration 语义一致）：
    # 直连（无 binding）记录 6 字段全为 ""；命中 binding 时正常赋值——
    # 预铺默认值不挡真正的写值路径。
    ns = _load_server_ns()
    # 字面量钉死契约：直连断言遍历的是 _FED_FIELDS 自身，元组里拼写
    # 手滑（如 fed_release_at）时那些断言照样绿——先钉死集合本身。
    assert set(ns["_FED_FIELDS"]) == {
        "fed_queue_since", "fed_hold_duration", "fed_released_at",
        "fed_released_cluster", "fed_propagation_duration",
        "fed_total_queue_duration",
    }
    direct = [{"name": "runner-xyz", "_namespace": "arc-runners",
               "wait_duration": "5s"}]
    out = ns["_attach_queue_fields"](list(direct))
    for f in ns["_FED_FIELDS"]:
        assert f in out[0] and out[0][f] == ""
    # 直连记录：pending_duration 承载原语义，wait_duration 不受影响
    assert out[0]["pending_duration"] == "5s"
    assert out[0]["wait_duration"] == "5s"

    hit = [{
        "name": "runner-abc-workflow", "_namespace": "arc-runners",
        "created_at": "2026-12-03T02:21:10Z",
        "_pod_created": "2026-12-03T02:19:00Z",
        "wait_duration": "2m10s",
    }]
    ns["_fetch_bindings"] = lambda keys: {
        ("arc-runners", "runner-abc"): {
            "queued_since": "2026-12-03T02:00:00Z",
            "released_at": "2026-12-03T02:18:40Z",
            "released_cluster": "gy-004",
        }}
    out2 = ns["_attach_queue_fields"](list(hit))
    assert out2[0]["fed_queue_since"] == "2026-12-03T02:00:00Z"
    assert out2[0]["fed_released_at"] == "2026-12-03T02:18:40Z"
    assert out2[0]["fed_released_cluster"] == "gy-004"
    assert out2[0]["fed_hold_duration"] == "18m40s"
    assert out2[0]["fed_propagation_duration"] == "20s"
    assert out2[0]["fed_total_queue_duration"] == "21m10s"
    assert out2[0]["wait_duration"] == "21m10s"  # 联邦覆盖为总等待
    assert out2[0]["pending_duration"] == "2m10s"  # 原 Pending 值由新字段承载
    print("PASS: fed 字段全量出现（直连全空串，命中赋值 6/6 + wait/pending 拆分）")


def _boom_from_bindings(records, bindings):
    raise RuntimeError("pure function exploded")


def test_upsert_sql_shape():
    # 两轮 review 都抓的是"形状类"盲区（IN 参数、批间互斥）——这条把
    # _UPSERT_SQL 的列数 / VALUES 占位符数 / _flush_buffer 元组项数
    # 三者一致性固化成断言，防以后加列时只改两处漏一处。
    # 元组项数只数 executemany 参数元组内的项（r.get( 与 now_utc().isoformat()）；
    # 不能数整个 _flush_buffer 的 r.get(——尾部清理块还有一个游离的
    # r.get("env_id")，混进计数会与元组缺项恰好抵消（曾靠该巧合通过）。
    import re
    src = open(_SERVER_PY, encoding="utf-8").read()
    m = re.search(
        r"_UPSERT_SQL = \"\"\".*?INSERT INTO pod_history\s*\((.*?)\)\s*VALUES\s*\((.*?)\)",
        src, re.S)
    cols = [c.strip() for c in m.group(1).replace("\n", " ").split(",")]
    placeholders = m.group(2).count("%s")
    flush = src[src.index("def _flush_buffer"):src.index("def _flush_loop")]
    tuple_part = flush[flush.index("executemany"):flush.index(") for r in records")]
    tuple_items = tuple_part.count("r.get(") + tuple_part.count("now_utc().isoformat()")
    assert len(cols) == placeholders == tuple_items, \
        f"UPSERT 形状不一致: cols={len(cols)} placeholders={placeholders} flush={tuple_items}"
    assert cols[-1] == "_updated_at" and "_pod_created" in cols
    print(f"PASS: _UPSERT_SQL 形状一致（{len(cols)} 列 / 占位符 / flush 元组）")


if __name__ == "__main__":
    test_binding_to_record()
    test_runner_join_key()
    test_attach_from_bindings()
    test_sync_resource_bindings()
    test_fetch_bindings_param_shape()
    test_fetch_bindings_batches()
    test_binding_created_at_normalized()
    test_binding_upsert_empty_value_guard()
    test_attach_queue_fields_guard()
    test_attach_queue_fields_defaults()
    test_upsert_sql_shape()
    print("\n全部测试通过")
