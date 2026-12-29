"""
主路由 /api/v1/envs/history 分页与每页上限测试（issue #10；不依赖 DB / K8s）。

运行：
    python3 tests/test_history_pagination.py
    pytest tests/test_history_pagination.py
"""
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


_NS = _load_server_ns()


def test_default_limit_is_enforced():
    """不传 limit 时默认每页 1000（防大窗口全量拉取 OOM）。"""
    assert _NS["_parse_history_pagination"]({}) == (1000, 0)


def test_explicit_limit_offset():
    assert _NS["_parse_history_pagination"]({"limit": ["50"], "offset": ["200"]}) == (50, 200)
    assert _NS["_parse_history_pagination"]({"limit": ["1"]}) == (1, 0)
    assert _NS["_parse_history_pagination"]({"limit": ["5000"]}) == (5000, 0)


def test_invalid_values_rejected():
    cases = [
        ({"limit": ["abc"]}, "limit 必须为整数"),
        ({"limit": ["0"]}, "limit 取值范围: 1 ~ 5000"),
        ({"limit": ["5001"]}, "limit 取值范围: 1 ~ 5000"),
        ({"limit": ["-1"]}, "limit 取值范围: 1 ~ 5000"),
        ({"offset": ["abc"]}, "offset 必须为整数"),
        ({"offset": ["-1"]}, "offset 不能为负数"),
    ]
    for params, msg in cases:
        try:
            _NS["_parse_history_pagination"](params)
        except ValueError as e:
            assert str(e) == msg, (params, str(e), msg)
        else:
            raise AssertionError(f"应当拒绝 {params}")


def test_query_history_applies_sql_limit_and_offset():
    """limit/offset 必须下推到 SQL（内存中只保留一页），而非全量拉回再切片。"""
    executed = []

    class FakeCur:
        description = [("env_id",)]

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=None):
            executed.append((sql, params))

        def fetchall(self):
            return []

    class FakeConn:
        def cursor(self):
            return FakeCur()

        def commit(self):
            pass

    _NS["_get_conn"] = lambda: FakeConn()
    _NS["_put_conn"] = lambda c, error=False: None
    ns = _NS
    import datetime
    t = datetime.datetime(2026, 12, 29, tzinfo=datetime.timezone.utc)
    out = ns["query_history"](t, t, limit=5000, offset=200)
    assert out == []
    assert len(executed) == 1
    sql, params = executed[0]
    assert "LIMIT %s OFFSET %s" in sql, sql
    assert params[-2:] == [5000, 200], params


def test_both_routes_share_enforced_pagination():
    """主路由与 /atomgit 走同一分页解析，响应都带 limit/offset（源码级防回归）。"""
    src = open(_SERVER_PY, encoding="utf-8").read()
    handler = src[src.index('path in ("/api/v1/envs/history"'):]
    assert "_parse_history_pagination(params)" in handler
    assert handler.count("_parse_history_pagination(params)") == 1
    assert '"limit": limit' in handler and '"offset": offset' in handler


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
