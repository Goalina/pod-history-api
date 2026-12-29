"""
主路由 /api/v1/envs/history 分页与每页上限测试（issue #10；不依赖 DB / K8s）。

覆盖：
- limit/offset 默认值、边界与非法值（含 offset 上限、超大整数）
- query_history 的 SQL 下推（LIMIT/OFFSET）与稳定排序键 (created_at, env_id)
- handler 级 HTTP 行为：主路由默认 limit=1000、has_more、非法参数 400、/atomgit 一致

运行：
    python3 tests/test_history_pagination.py
    pytest tests/test_history_pagination.py
"""
import datetime
import json
import os
import threading
import urllib.error
import urllib.parse
import urllib.request
from http.server import HTTPServer

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")
_UTC = datetime.timezone.utc
T0 = datetime.datetime(2026, 12, 29, 0, 0, 0, tzinfo=_UTC)
T1 = datetime.datetime(2026, 12, 29, 12, 0, 0, tzinfo=_UTC)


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
    assert _NS["_parse_history_pagination"]({"offset": ["100000"]}) == (1000, 100000)


def test_invalid_values_rejected():
    cases = [
        ({"limit": ["abc"]}, "limit 必须为整数"),
        ({"limit": ["0"]}, "limit 取值范围: 1 ~ 5000"),
        ({"limit": ["5001"]}, "limit 取值范围: 1 ~ 5000"),
        ({"limit": ["-1"]}, "limit 取值范围: 1 ~ 5000"),
        ({"offset": ["abc"]}, "offset 必须为整数"),
        ({"offset": ["-1"]}, "offset 取值范围: 0 ~ 100000"),
        ({"offset": ["100001"]}, "offset 取值范围: 0 ~ 100000"),
        ({"offset": ["99999999999999999999999"]}, "offset 取值范围: 0 ~ 100000"),
    ]
    for params, msg in cases:
        try:
            _NS["_parse_history_pagination"](params)
        except ValueError as e:
            assert str(e) == msg, (params, str(e), msg)
        else:
            raise AssertionError(f"应当拒绝 {params}")


def test_query_history_applies_sql_limit_offset_and_stable_order():
    """LIMIT/OFFSET 下推 SQL；排序带唯一 tie-breaker env_id；默认 limit 兜底 1000。"""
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

    assert _NS["query_history"](T1, T1, limit=5000, offset=200) == []
    sql, params = executed[-1]
    assert "ORDER BY created_at DESC, env_id DESC LIMIT %s OFFSET %s" in sql, sql
    assert params[-2:] == [5000, 200], params

    assert _NS["query_history"](T1, T1) == []
    sql, params = executed[-1]
    assert "LIMIT %s OFFSET %s" in sql, sql
    assert params[-2:] == [1000, 0], params


class _HistoryServer:
    """起一个只挂本地 Handler 的临时 HTTP server（query_history 用假实现）。"""

    def __init__(self, fake_query_history):
        self._orig = _NS["query_history"]
        _NS["query_history"] = fake_query_history
        self._httpd = HTTPServer(("127.0.0.1", 0), _NS["Handler"])
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *a):
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5)
        _NS["query_history"] = self._orig

    def get(self, path_and_query):
        url = f"http://127.0.0.1:{self.port}{path_and_query}"
        try:
            with urllib.request.urlopen(url, timeout=10) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode())


_QS = urllib.parse.urlencode({"start_time": "2026-12-29T00:00:00Z",
                              "end_time": "2026-12-29T12:00:00Z"})


def _make_fake(return_count=None):
    calls = []

    def fake(start_time, end_time, **kw):
        calls.append(kw)
        n = kw["limit"] if return_count is None else return_count
        return [{"env_id": f"e{i}", "name": "p", "_namespace": "argo"} for i in range(n)]

    return calls, fake


def test_http_main_route_default_pagination_and_has_more():
    calls, fake = _make_fake()
    with _HistoryServer(fake) as srv:
        code, body = srv.get(f"/api/v1/envs/history?{_QS}")
    assert code == 200, body
    # handler 多取 1 条判断 has_more
    assert calls[0]["limit"] == 1001 and calls[0]["offset"] == 0, calls[0]
    assert body["limit"] == 1000 and body["offset"] == 0 and body["has_more"] is True
    assert body["count"] == 1000 and len(body["envs"]) == 1000
    assert all("_namespace" not in e for e in body["envs"])

    calls, fake = _make_fake(return_count=3)
    with _HistoryServer(fake) as srv:
        code, body = srv.get(f"/api/v1/envs/history?{_QS}&limit=50&offset=100")
    assert code == 200, body
    assert calls[0]["limit"] == 51 and calls[0]["offset"] == 100, calls[0]
    assert body == {"count": 3, "limit": 50, "offset": 100, "has_more": False,
                    "envs": body["envs"]}


def test_http_atomgit_route_matches_main_pagination():
    calls, fake = _make_fake(return_count=1)
    with _HistoryServer(fake) as srv:
        code, body = srv.get(f"/api/v1/envs/history/atomgit?{_QS}")
    assert code == 200, body
    assert calls[0]["source_filter"] == "atomgit-action"
    assert calls[0]["limit"] == 1001
    assert body["limit"] == 1000 and body["offset"] == 0 and body["has_more"] is False
    assert body["count"] == 1


def test_http_invalid_pagination_returns_400():
    calls, fake = _make_fake()
    bad_queries = [
        f"/api/v1/envs/history?{_QS}&limit=0",
        f"/api/v1/envs/history?{_QS}&limit=5001",
        f"/api/v1/envs/history?{_QS}&limit=abc",
        f"/api/v1/envs/history?{_QS}&offset=-1",
        f"/api/v1/envs/history?{_QS}&offset=100001",
        f"/api/v1/envs/history/atomgit?{_QS}&limit=0",
    ]
    with _HistoryServer(fake) as srv:
        for q in bad_queries:
            code, body = srv.get(q)
            assert code == 400, (q, code, body)
            assert body["count"] == 0 and body["envs"] == [], (q, body)
    assert calls == [], "非法分页参数不应触达 query_history"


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
