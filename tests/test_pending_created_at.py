"""
issue #82：未调度（Pending）Pod 的 created_at 兜底、overlap 守卫与历史回填测试。
不依赖 DB / K8s：exec server.py 源码并注释掉模块级 _init_db()。

运行：
    python3 tests/test_pending_created_at.py      # 直接跑，全绿打印 OK
    pytest tests/test_pending_created_at.py       # 或用 pytest
"""
import datetime
import os
import types

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_ns():
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


NS = _load_ns()
_ns = types.SimpleNamespace
UTC = datetime.timezone.utc
T_CREATED = datetime.datetime(2026, 12, 26, 8, 53, 32, tzinfo=UTC)
T_STARTED = datetime.datetime(2026, 12, 26, 9, 20, 32, tzinfo=UTC)
T_WIN_S = datetime.datetime(2026, 12, 26, 9, 15, 0, tzinfo=UTC)
T_WIN_E = datetime.datetime(2026, 12, 26, 9, 25, 0, tzinfo=UTC)


def _make_pod(phase="Pending", start_time=None, node_name="", creation_ts=None, name="p"):
    reqs = {"cpu": "8", "memory": "32Gi", "huawei.com/ascend-1980": "8"}
    container = _ns(resources=_ns(requests=reqs, limits=None), image="img")
    meta = _ns(annotations={}, labels={}, name=name, namespace="argo",
               uid="uid-" + name, creation_timestamp=creation_ts, owner_references=[])
    spec = _ns(containers=[container], node_selector={}, node_name=node_name)
    status = _ns(phase=phase, start_time=start_time, container_statuses=[], host_ip="")
    return _ns(metadata=meta, spec=spec, status=status)


def test_pending_pod_created_at_falls_back_to_creation_ts():
    """未调度 Pending Pod 无 start_time，created_at 用 Pod 创建时刻兜底（issue #82）。"""
    rec = NS["_extract_record"](_make_pod(phase="Pending", start_time=None,
                                          creation_ts=T_CREATED))
    assert rec is not None
    assert rec["status"] == "provisioning"
    assert rec["created_at"] == T_CREATED.isoformat()


def test_running_pod_created_at_still_uses_start_time():
    """已启动 Pod 的 created_at 语义不变：仍取 status.startTime，不用 Pod 创建时刻。"""
    rec = NS["_extract_record"](_make_pod(phase="Running", start_time=T_STARTED,
                                          node_name="n1", creation_ts=T_CREATED))
    assert rec is not None
    assert rec["created_at"] == T_STARTED.isoformat()


def test_overlap_excludes_never_scheduled_pods():
    """overlap 是占用区间语义：未调度到节点（_node='')的 Pod 不得进入 overlap。"""
    where, _params = NS["_build_where"](T_WIN_S, T_WIN_E, match_mode="overlap")
    assert "COALESCE(_node, '') != ''" in where, where
    assert "created_at != ''" in where, where


def test_created_mode_unchanged():
    """created 模式过滤条件不受 overlap 守卫改动影响。"""
    where, _params = NS["_build_where"](T_WIN_S, T_WIN_E, match_mode="created")
    assert "created_at >= %s" in where and "created_at <= %s" in where, where
    assert "_node" not in where, where


def test_cleanup_skips_empty_created_at():
    """清理不得误删 created_at='' 行（'' < cutoff 恒真；留给回填恢复）。"""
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
    NS["_get_conn"] = lambda: conn
    NS["_put_conn"] = lambda c, error=False: None
    NS["_cleanup_old_history"]()
    dels = [sql for sql, _p in statements if "DELETE FROM pod_history" in sql]
    assert len(dels) == 1, dels
    assert "created_at != ''" in dels[0], dels[0]

def test_backfill_pending_created_at_sql():
    """历史回填：created_at='' 的行用 _pod_created 兜底，幂等单条 UPDATE。"""
    class FakeCur:
        def __init__(self):
            self.sqls = []

        def execute(self, sql, params=None):
            self.sqls.append((sql, params))

    cur = FakeCur()
    NS["_backfill_pending_created_at"](cur)
    assert len(cur.sqls) == 1, cur.sqls
    sql, _params = cur.sqls[0]
    # 归一化空白后只断关键子句，避免对整句 SQL 措辞敏感
    norm = " ".join(sql.split())
    assert norm.startswith("UPDATE pod_history"), norm
    assert "created_at = _pod_created" in norm, norm
    assert "created_at = ''" in norm, norm
    assert "_pod_created != ''" in norm, norm


if __name__ == "__main__":
    failed = 0
    for _name, _fn in sorted(globals().items()):
        if _name.startswith("test_") and callable(_fn):
            try:
                _fn()
                print(f"  PASS {_name}")
            except Exception as e:
                failed += 1
                print(f"  FAIL {_name}: {type(e).__name__}: {e}")
    print("OK" if not failed else f"FAILED: {failed}")
    raise SystemExit(1 if failed else 0)
